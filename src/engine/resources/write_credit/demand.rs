//! Rank 0 projects balances and FIFO heads. Only the write service knows tables.
use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::Notify;
use tokio::time::Instant;

use super::{Key, Q_RETAINED, TableCredit, TableHistory, WriteCreditState};

#[derive(Debug)]
pub(crate) struct CreditDemand {
    pub(crate) generation: u64,
    pub(crate) floating_deficit: u64,
    pub(crate) global_q_deficit: u64,
    pub(crate) deadline: Instant,
}

#[derive(Debug)]
pub(crate) struct Borrower {
    pub(crate) identity: TableHistory,
    pub(crate) floating_used: u64,
    pub(crate) q_used: u64,
    pub(crate) local_history_deficit: bool,
    pub(crate) local_credit_deficit: u64,
}

impl WriteCreditState {
    pub(super) fn demand_changed(&mut self) {
        // Keep the sequence across inactive intervals. Zero is never issued.
        self.demand_generation = self
            .demand_generation
            .checked_add(1)
            .expect("credit demand generation exhausted");
        self.changed.notify_one();
    }

    fn active_generation(&self) -> u64 {
        if self.rr_order.is_empty() {
            0
        } else {
            self.demand_generation
        }
    }

    pub(in crate::resources) fn changes(&self) -> Arc<Notify> {
        self.changed.clone()
    }

    /// Pure lookup. A late wake must not re-register a retired history.
    pub(in crate::resources) fn pressure(&self, id: &TableHistory, selected: u64) -> bool {
        self.tables.get(id).is_some_and(|t| {
            !t.closed
                && (!t.waiters.is_empty() || selected != 0 && selected == self.active_generation())
        })
    }

    // A restored floor can still be on loan. A floating allocation has to
    // repay that debt first. A floor-only request needs total room.
    fn credit_deficit(&self, table: &TableCredit, amount: u64) -> u64 {
        let floating = amount.saturating_sub(table.excl_avail());
        if floating == 0 {
            amount.saturating_sub(self.headroom())
        } else {
            floating
                .saturating_sub(self.float_avail())
                .saturating_add(self.usage.floating.saturating_sub(self.floating_limit))
        }
    }

    pub(in crate::resources) fn demand(
        &mut self,
        charges: &mut HashMap<Key, u64>,
    ) -> Option<(CreditDemand, Vec<Borrower>)> {
        let now = self.now();
        self.expire_waiters(charges, now);
        let generation = self.active_generation();
        if generation == 0 {
            return None;
        }
        let mut deadline = None;
        let mut floating_deficit = 0;
        let mut global_q_deficit = 0;
        for id in &self.rr_order {
            let table = &self.tables[id];
            let head = table.waiters.front().expect("nonempty credit queue");
            for waiter in &table.waiters {
                deadline = Some(waiter.deadline.min(deadline.unwrap_or(waiter.deadline)));
            }
            floating_deficit = floating_deficit.max(self.credit_deficit(table, head.credit_needed));
            for claim in &head.claims {
                if claim.key.dimension == Q_RETAINED && claim.key.history.is_none() {
                    let used = charges.get(&claim.key).copied().unwrap_or(0);
                    let available = claim.limit.saturating_sub(used);
                    global_q_deficit = global_q_deficit.max(claim.amount.saturating_sub(available));
                }
            }
        }
        let deadline = deadline?;
        // The coordinator sleeps on its executor clock even in a controlled test.
        #[cfg(test)]
        let deadline = if self.clock.is_some() {
            Instant::now() + deadline.saturating_duration_since(now)
        } else {
            deadline
        };
        let demand = CreditDemand {
            generation,
            floating_deficit,
            global_q_deficit,
            deadline,
        };
        let mut borrowers = Vec::new();
        for (id, table) in &self.tables {
            if table.closed {
                continue;
            }
            let head = table.waiters.front();
            let local_history_deficit = head.is_some_and(|head| {
                head.claims.iter().any(|claim| {
                    claim.key.history.is_some()
                        && claim.amount
                            > claim
                                .limit
                                .saturating_sub(charges.get(&claim.key).copied().unwrap_or(0))
                })
            });
            // Only this history can return its spent exclusive floor.
            let local_credit_deficit = head
                .filter(|_| table.exclusive_used > 0)
                .map_or(0, |head| self.credit_deficit(table, head.credit_needed));
            let needed = local_history_deficit
                || local_credit_deficit > 0
                || floating_deficit > 0 && table.floating_used > 0;
            if !needed && global_q_deficit == 0 {
                continue;
            }
            let key = Key {
                dimension: Q_RETAINED,
                history: Some(id.clone()),
            };
            let q_used = charges.get(&key).copied().unwrap_or(0);
            if needed || q_used > 0 {
                borrowers.push(Borrower {
                    identity: id.clone(),
                    floating_used: table.floating_used,
                    q_used,
                    local_history_deficit,
                    local_credit_deficit,
                });
            }
        }
        Some((demand, borrowers))
    }
}
