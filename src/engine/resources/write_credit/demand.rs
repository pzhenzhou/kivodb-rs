//! Rank 0 projects balances and FIFO heads. Only the write service knows tables.
use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::Notify;
use tokio::time::Instant;

use super::{Key, Q_RETAINED, TableHistory, WriteCreditState};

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
    pub(crate) local_deficit: bool,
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

    pub(in crate::resources) fn demand(
        &mut self,
        charges: &mut HashMap<Key, u64>,
        now: Instant,
    ) -> Option<(CreditDemand, Vec<Borrower>)> {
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
            let needed = head.credit_needed.saturating_sub(table.excl_avail());
            // Restored floors may still be on loan. A floating request must
            // retire that debt too. A floor-only request needs total room.
            let deficit = if needed == 0 {
                head.credit_needed.saturating_sub(self.headroom())
            } else {
                needed
                    .saturating_sub(self.float_avail())
                    .saturating_add(self.usage.floating.saturating_sub(self.floating_limit))
            };
            floating_deficit = floating_deficit.max(deficit);
            for claim in &head.claims {
                if claim.key.dimension == Q_RETAINED && claim.key.history.is_none() {
                    let used = charges.get(&claim.key).copied().unwrap_or(0);
                    let available = claim.limit.saturating_sub(used);
                    global_q_deficit = global_q_deficit.max(claim.amount.saturating_sub(available));
                }
            }
        }
        let demand = CreditDemand {
            generation,
            floating_deficit,
            global_q_deficit,
            deadline: deadline?,
        };
        let mut borrowers = Vec::new();
        for (id, table) in &self.tables {
            if table.closed {
                continue;
            }
            // A history limit, or a spent exclusive floor when no other
            // table borrowed, can only be relieved by this history itself.
            let local_deficit = table.waiters.front().is_some_and(|head| {
                (self.usage.floating == 0
                    && head.credit_needed > table.excl_avail().saturating_add(self.float_avail()))
                    || head.claims.iter().any(|claim| {
                        claim.key.history.is_some()
                            && claim.amount
                                > claim
                                    .limit
                                    .saturating_sub(charges.get(&claim.key).copied().unwrap_or(0))
                    })
            });
            let needed = local_deficit || floating_deficit > 0 && table.floating_used > 0;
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
                    local_deficit,
                });
            }
        }
        Some((demand, borrowers))
    }
}
