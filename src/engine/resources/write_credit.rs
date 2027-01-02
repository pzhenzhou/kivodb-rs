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

use super::{Claim, Key, Lease, Ledger, Resize, Transaction, WaitClaims};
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

pub(super) enum CreditScope {
    Admission,
    Retained,
}

pub(crate) enum GrowthTier {
    CommitHead,
    Prepare,
}

// The commit worker consumes prepared writes. Let it finish before funding
// work that would sit behind it, and preserve FIFO within each tier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum QueueTier {
    CommitHead,
    Prepare,
    Admission,
}

enum WaitKind {
    Admission(u64),
    Growth {
        tier: GrowthTier,
        targets: [(&'static str, u64); 2],
        credit_limit: u64,
        initial_blocker: Arc<ResourceRejection>,
    },
}

type GrantReceiver = oneshot::Receiver<Result<Vec<Claim>, EngineError>>;

#[derive(Debug)]
struct WriteWaiter {
    tier: QueueTier,
    id: u64,
    credit_needed: u64,
    raw_bytes: u64,
    // Already charged to this history. A grant converts these bytes without
    // releasing credit. Every other queue exit refunds them.
    funded_source: Vec<Claim>,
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
    Delivered { empty: bool },
    Refunded { empty: bool },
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
                let refund = refund_claims(charges, &waiter.funded_source);
                if self.enabled {
                    table.release(refund, &mut self.usage);
                }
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

    fn waiter(&self, identity: &TableHistory, id: u64) -> Option<&WriteWaiter> {
        self.tables
            .get(identity)?
            .waiters
            .iter()
            .find(|w| w.id == id)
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
        if self.prune_expired(charges, now) {
            // Every observer of expiry must reconsider the new FIFO heads
            // before a fresh request can claim the released capacity.
            self.grant_waiters(charges, None);
        }
    }

    fn prune_expired(&mut self, charges: &mut HashMap<Key, u64>, now: Instant) -> bool {
        if self.rr_order.is_empty() {
            return false;
        }
        let mut expired = false;
        let mut empty_tables = Vec::new();
        for (id, table) in &mut self.tables {
            let before = table.waiters.len();
            let mut refund = 0;
            table.waiters.retain(|w| {
                if w.deadline <= now {
                    self.waiting_bytes = self.waiting_bytes.saturating_sub(w.raw_bytes);
                    refund += refund_claims(charges, &w.funded_source);
                    false
                } else {
                    true
                }
            });
            if self.enabled && refund != 0 {
                table.release(refund, &mut self.usage);
            }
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
        kind: &WaitKind,
        request: WaitClaims,
        deadline: Instant,
    ) -> Result<(u64, GrantReceiver, bool), EngineError> {
        let (tier, raw_bytes) = match kind {
            WaitKind::Admission(raw) => (QueueTier::Admission, *raw),
            WaitKind::Growth { tier, .. } => (
                match tier {
                    GrowthTier::CommitHead => QueueTier::CommitHead,
                    GrowthTier::Prepare => QueueTier::Prepare,
                },
                0,
            ),
        };
        let limit = self.config.map_or(64 << 20, |cfg| cfg.wait_bytes_limit);
        if self.waiting_bytes.saturating_add(raw_bytes) > limit {
            return Err(EngineError::ResourceExhausted {
                resource: "write backpressure wait bytes",
            });
        }
        let table = self
            .tables
            .get_mut(identity)
            .filter(|t| !t.closed)
            .ok_or(EngineError::Closed)?;
        self.next_waiter_id = self.next_waiter_id.wrapping_add(1).max(1);
        let id = self.next_waiter_id;
        let (tx, rx) = oneshot::channel();
        let waiter = WriteWaiter {
            tier,
            id,
            credit_needed: request.credit_needed,
            raw_bytes,
            funded_source: request.funded_source,
            claims: request.claims,
            deadline,
            grant: tx,
        };
        let pos = table
            .waiters
            .iter()
            .position(|w| w.tier > tier)
            .unwrap_or(table.waiters.len());
        table.waiters.insert(pos, waiter);
        if tier < QueueTier::Admission {
            self.rr_order.retain(|id| id != identity);
            self.rr_order.push_front(identity.clone());
        } else if pos == 0 {
            self.rr_order.push_back(identity.clone());
        }
        self.waiting_bytes = self.waiting_bytes.saturating_add(raw_bytes);
        self.demand_changed();
        Ok((id, rx, pos == 0))
    }

    fn cancel_waiter(
        &mut self,
        identity: &TableHistory,
        waiter_id: u64,
        charges: &mut HashMap<Key, u64>,
    ) {
        let wake;
        if let Some(table) = self.tables.get_mut(identity)
            && let Some(pos) = table.waiters.iter().position(|w| w.id == waiter_id)
            && let Some(removed) = table.waiters.remove(pos)
        {
            self.waiting_bytes = self.waiting_bytes.saturating_sub(removed.raw_bytes);
            let exposed_head = pos == 0 && !table.waiters.is_empty();
            wake = exposed_head || !removed.funded_source.is_empty();
            let refund = refund_claims(charges, &removed.funded_source);
            if self.enabled && refund != 0 {
                table.release(refund, &mut self.usage);
            }
            if table.waiters.is_empty() {
                self.rr_order.retain(|id| id != identity);
            }
        } else {
            return;
        }
        if wake {
            self.wake_waiters(charges, Some(identity));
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
        self.prune_expired(charges, self.now());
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
                    Front::Delivered { .. } | Front::Refunded { .. } => {}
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
                Front::Delivered { empty } => {
                    if !empty {
                        self.rr_order.push_back(id);
                    }
                    remaining = self.rr_order.len();
                }
                Front::Refunded { empty } => {
                    if !empty {
                        self.rr_order.push_front(id);
                    }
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
        undo_claims(charges, &waiter.funded_source);
        apply_claims(charges, &waiter.claims);
        if self.enabled {
            table.charge(waiter.credit_needed, &mut self.usage);
        }
        // Even the final pop can free capacity for a previously blocked table.
        let empty = table.waiters.is_empty();
        match waiter.grant.send(Ok(waiter.claims)) {
            Ok(()) => Front::Delivered { empty },
            Err(Ok(claims)) => {
                let refund = refund_claims(charges, &claims);
                if self.enabled {
                    table.release(refund, &mut self.usage);
                }
                Front::Refunded { empty }
            }
            Err(Err(_)) => unreachable!("sent a grant"),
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

/// Return the credit to refund, counting the history copy of Q only.
fn refund_claims(charges: &mut HashMap<Key, u64>, claims: &[Claim]) -> u64 {
    undo_claims(charges, claims);
    credit_bytes_for_claims(claims).map_or(0, |(_, bytes)| bytes)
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
    tier: GrowthTier,
    timeout: Duration,
) -> Result<Option<WriteCreditWaiter>, EngineError> {
    let targets = [(RAW_RETAINED, raw), (Q_RETAINED, q)];
    let mut tx = lease.ledger.lock();
    let mut mine = lease.claims.lock().map_err(|_| Lease::poisoned_claims())?;
    let Resize::Transient {
        blocker,
        history,
        credit_limit,
        static_fit,
    } = tx.reserve_resize(&mine, &targets, "decided mutation")?
    else {
        tx.apply_resize(&mut mine, &targets);
        return Ok(None);
    };
    if timeout.is_zero() {
        return Err(EngineError::ReservationRejected(blocker));
    }
    let history = history.expect("retained history");
    let split = super::split_growth(&mine, targets, static_fit);
    let kind = WaitKind::Growth {
        tier,
        targets,
        credit_limit,
        initial_blocker: blocker,
    };
    let funded = split
        .request
        .funded_source
        .first()
        .map(|c| (c.key.dimension, c.amount));
    // Queue first. If insertion fails, the lease still owns every byte.
    let waiter = WriteCreditWaiter::enqueue(
        &mut tx,
        &lease.ledger,
        &history,
        kind,
        split.request,
        timeout,
    )?;
    tx.apply_growth(&history, &mut mine, &split.base, split.surplus, funded);
    Ok(Some(waiter))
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
        kind: WaitKind,
        request: WaitClaims,
        timeout: Duration,
    ) -> Result<Self, EngineError> {
        let credit_needed = request.credit_needed;
        let (waiter_id, rx, deadline) = tx.queue_write(identity, &kind, request, timeout)?;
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
            None => Err(self.timeout_error()),
        }
    }

    fn timeout_error(&mut self) -> EngineError {
        let error = {
            let mut tx = self.ledger.lock();
            let error = match &self.kind {
                WaitKind::Admission(_) => EngineError::AdmissionTimeout {
                    identity: self.identity.clone(),
                    waited: self.timeout,
                    needed_bytes: self.credit_needed,
                    available_bytes: tx.available_write_credit(&self.identity),
                },
                WaitKind::Growth {
                    targets,
                    credit_limit,
                    initial_blocker,
                    ..
                } => {
                    let current =
                        tx.growth_blocker(&self.identity, self.waiter_id, targets, *credit_limit);
                    EngineError::ReservationRejected(
                        current.map_or_else(|| initial_blocker.clone(), Arc::new),
                    )
                }
            };
            tx.cancel_write_waiter(&self.identity, self.waiter_id);
            error
        };
        self.settled = true;
        self.refund_race().unwrap_or(error)
    }

    // A grant that won the ledger race owns all converted claims. Drop its
    // lease only after unlocking the ledger. Preserve a terminal close error.
    fn refund_race(&mut self) -> Option<EngineError> {
        match self.rx.try_recv() {
            Ok(Ok(claims)) => drop(Lease::from_reserved(self.ledger.clone(), claims)),
            Ok(Err(error)) => return Some(error),
            Err(_) => {}
        }
        None
    }
}

impl Drop for WriteCreditWaiter {
    fn drop(&mut self) {
        if !self.settled {
            self.ledger
                .lock()
                .cancel_write_waiter(&self.identity, self.waiter_id);
            self.refund_race();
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
        kind: &WaitKind,
        request: WaitClaims,
        timeout: Duration,
    ) -> Result<(u64, GrantReceiver, CreditDeadline), EngineError> {
        use crate::common::metrics::Pressure;
        let blocker = if let Some(c) = request.claims.iter().find(|c| c.amount > self.available(c))
        {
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
        let (waiter_id, rx, first) =
            self.state
                .write_credit
                .enqueue_waiter(identity, kind, request, deadline.at)?;
        if first { blocker } else { Pressure::Fifo }.add(1);
        Ok((waiter_id, rx, deadline))
    }

    fn growth_blocker(
        &self,
        identity: &TableHistory,
        id: u64,
        targets: &[(&'static str, u64)],
        limit: u64,
    ) -> Option<ResourceRejection> {
        let waiter = self.state.write_credit.waiter(identity, id)?;
        for (claim, target) in super::resize_claims(&waiter.claims, targets) {
            if claim.amount > self.available(claim) {
                let used = self.get(&claim.key).copied().unwrap_or(0);
                return Some(claim.rejection(
                    used,
                    target - claim.amount,
                    target,
                    "decided mutation",
                ));
            }
        }
        let available = self.available_write_credit(identity);
        (waiter.credit_needed > available).then(|| ResourceRejection {
            dimension: "write credit",
            history: Some(identity.clone()),
            required: waiter.credit_needed,
            available,
            limit,
            phase: "decided mutation",
        })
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
        let table_limit =
            self.check_write_credit(identity, Some(credit_needed), CreditScope::Admission, phase)?;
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

    /// A missing total means the requested history charges overflowed u64.
    pub(super) fn check_write_credit(
        &self,
        identity: &TableHistory,
        credit_needed: Option<u64>,
        scope: CreditScope,
        phase: &'static str,
    ) -> Result<u64, EngineError> {
        if !self.enabled {
            return Ok(u64::MAX);
        }
        // A sealed history stays registered while accepted leases pin credit.
        // They may settle immediately, but enqueue_waiter still rejects waits.
        let table = self
            .tables
            .get(identity)
            .filter(|t| !t.closed || matches!(scope, CreditScope::Retained))
            .ok_or(EngineError::Closed)?;
        let table_max = table.exclusive_limit + self.floating_limit;
        if credit_needed.is_none_or(|needed| needed > table_max) {
            let available = table.available(self.float_avail(), self.headroom());
            return Err(EngineError::ReservationRejected(Arc::new(
                ResourceRejection {
                    dimension: "write credit",
                    history: Some(identity.clone()),
                    required: credit_needed.unwrap_or(u64::MAX),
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
        WaitKind::Admission(raw_bytes),
        WaitClaims {
            credit_needed,
            funded_source: Vec::new(),
            claims,
        },
        timeout,
    )?;
    Ok(WriteAdmission::Wait { waiter })
}

#[cfg(test)]
mod tests;
