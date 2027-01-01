//! Cross-table pressure is advisory. Only the ledger can grant a waiting write.
use std::cmp::Reverse;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Shared};
use tokio::sync::watch;
use tokio::time;

use super::registry::TableRegistry;
use super::table_core::{ServiceCore, Table, poisoned};
use crate::api::{CheckpointPhase, EngineError, RetryClass};
use crate::resources::Ledger;
use crate::resources::write_credit::{Borrower, CreditDemand};

const RECHECK: Duration = Duration::from_millis(25);

pub(super) struct Coordinator {
    stop: watch::Sender<()>,
    joined: Shared<BoxFuture<'static, bool>>,
}

impl Coordinator {
    pub(super) fn start(service: &ServiceCore, tables: Arc<TableRegistry>) -> Self {
        let (stop, stopped) = watch::channel(());
        let task =
            service
                .executors
                .maintenance
                .spawn(run(service.resources.clone(), tables, stopped));
        Self {
            stop,
            joined: task.map(|result| result.is_ok()).boxed().shared(),
        }
    }

    pub(super) async fn stop(&self) -> bool {
        self.stop.send_replace(());
        self.joined.clone().await
    }
}

async fn run(ledger: Arc<Ledger>, tables: Arc<TableRegistry>, mut stopped: watch::Receiver<()>) {
    let changed = ledger.credit_changes();
    let mut next = None;
    loop {
        // Notify coalesces changes. Each turn rereads the ledger. Only a
        // deadline survives the synchronous scan, never a table or a guard.
        let recheck = async {
            match next {
                Some(at) => time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            _ = stopped.changed() => break,
            _ = changed.notified() => {},
            _ = recheck => {},
        }
        // A burst can both wake the registered task and leave one stored
        // permit. Consume it before the snapshot so no newer change is lost.
        let _ = changed.notified().now_or_never();
        next = ledger.credit_demand().map(|(demand, borrowers)| {
            let deadline = demand.deadline;
            direct(&tables, demand, borrowers);
            deadline.min(time::Instant::now() + RECHECK)
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Work {
    Advancing,
    Ready,
    InFlight,
}

fn eligibility(table: &Table) -> Result<Option<Work>, EngineError> {
    if !table.service.config.checkpoint.publish
        || table.index_stopped.load(Ordering::Acquire)
        || table.service.health.is_failed()
    {
        return Ok(None);
    }
    let accepted = {
        let gate = table.gate.lock().map_err(|_| poisoned(table))?;
        if !gate.active || gate.closed || gate.dropped || gate.drop_pending.is_some() {
            return Ok(None);
        }
        gate.accepted
    };
    let (c, q, i) = {
        let p = table.publication.lock().map_err(|_| poisoned(table))?;
        if p.index.failure.is_some() {
            return Ok(None);
        }
        (
            p.index.view.checkpoint_csn(),
            p.index.view.indexed_csn(),
            p.runs.committed_csn(),
        )
    };
    if c == i && accepted == 0 {
        return Ok(None);
    }
    let capture = {
        let owner = table.checkpoint.lock().map_err(|_| poisoned(table))?;
        let capture = owner.maintenance_capture();
        if capture.round.working
            && owner
                .require_round_deadline()
                .is_ok_and(|end| end <= time::Instant::now())
        {
            return Ok(None);
        }
        capture
    };
    if !capture.bound
        || capture.blocked
        || capture.round.compacting
        || capture.failure.is_some_and(|e| {
            matches!(
                e.retry_class(),
                RetryClass::Terminal | RetryClass::Lifecycle
            )
        })
        || !table
            .maintenance
            .lock()
            .map_err(|_| poisoned(table))?
            .checkpoint_retry_ready(Instant::now())
    {
        return Ok(None);
    }
    if capture.round.working {
        return Ok((capture.round.phase != CheckpointPhase::Cleaning
            && capture.target.is_some_and(|end| end > c))
        .then_some(Work::Advancing));
    }
    if capture.pending
        || !(capture.round.phase == CheckpointPhase::Idle
            || capture.round.publishable && capture.target.is_some_and(|end| end > c))
    {
        return Ok(None);
    }
    Ok(Some(if q > c { Work::Ready } else { Work::InFlight }))
}

fn discount(demand: &mut CreditDemand, borrower: &Borrower) {
    demand.floating_deficit = demand
        .floating_deficit
        .saturating_sub(borrower.floating_used);
    demand.global_q_deficit = demand.global_q_deficit.saturating_sub(borrower.q_used);
}

fn direct(tables: &TableRegistry, mut demand: CreditDemand, borrowers: Vec<Borrower>) {
    let mut candidates = Vec::new();
    for (borrower, table) in tables.borrowers(borrowers) {
        match eligibility(&table) {
            Ok(Some(Work::Advancing)) => discount(&mut demand, &borrower),
            Ok(Some(work)) => candidates.push((work, borrower, table)),
            Ok(None) | Err(_) => continue,
        }
    }
    // Count advancing work first. A borrower waiting for ingestion or Q
    // cannot displace one that can already advance. Reprice on every scan.
    candidates.sort_unstable_by_key(|(work, b, _)| {
        let coverage = demand
            .floating_deficit
            .min(b.floating_used)
            .saturating_add(demand.global_q_deficit.min(b.q_used));
        (
            !b.local_deficit,
            *work,
            Reverse(coverage),
            Reverse(b.floating_used),
            Reverse(b.q_used),
        )
    });
    for (_, borrower, table) in candidates {
        if !borrower.local_deficit && demand.floating_deficit == 0 && demand.global_q_deficit == 0 {
            break;
        }
        if !borrower.local_deficit
            && demand.floating_deficit.min(borrower.floating_used) == 0
            && demand.global_q_deficit.min(borrower.q_used) == 0
        {
            continue;
        }
        table
            .credit_pressure_generation
            .store(demand.generation, Ordering::Release);
        table.service.maintenance_lane.request(&table);
        discount(&mut demand, &borrower);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::identity::TableHistory;
    use crate::resources::Claim;
    use crate::resources::write_credit::{self, RAW_RETAINED, WriteAdmission, WriteCreditConfig};

    fn id(name: &str) -> TableHistory {
        TableHistory {
            table_id: name.into(),
            history_id: "h".into(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn dormant_until_demand_and_bounded_when_no_history_can_advance() {
        let (a, b) = (id("a"), id("b"));
        let ledger = Arc::new(Ledger::with_write_credit(
            1,
            WriteCreditConfig::from_limits(1000, 2, 500),
        ));
        ledger.register_write_table(a.clone());
        ledger.register_write_table(b.clone());
        let tables = Arc::new(TableRegistry::default());
        let (stop, stopped) = watch::channel(());
        let task = tokio::spawn(run(ledger.clone(), tables.clone(), stopped));
        let hold = ledger
            .reserve(
                &mut ledger.lock(),
                vec![Claim::history(RAW_RETAINED, &a, 900, 1000)],
                "held",
            )
            .unwrap();
        tokio::task::yield_now().await;
        time::advance(Duration::from_secs(60)).await;
        assert_eq!(tables.scans(), 0);
        let wait = || {
            let admission = write_credit::admit_write(
                &ledger,
                &b,
                vec![Claim::history(RAW_RETAINED, &b, 200, 1000)],
                1,
                RECHECK * 3,
                "test",
            )
            .unwrap();
            let WriteAdmission::Wait { waiter } = admission else {
                panic!("expected waiter")
            };
            waiter
        };
        let cancelled = wait();
        let old = ledger.credit_demand().unwrap().0.generation;
        assert!(ledger.credit_pressure(&a, old));
        drop(cancelled);
        assert!(!ledger.credit_pressure(&a, old));
        let waiter = wait();
        let current = ledger.credit_demand().unwrap().0.generation;
        assert!(current > old);
        assert!(
            !ledger.credit_pressure(&a, old),
            "late stamp from cancelled demand"
        );
        assert!(ledger.credit_pressure(&a, current));
        let result = waiter.acquire().await;
        assert!(matches!(result, Err(EngineError::AdmissionTimeout { .. })));
        assert!(!ledger.credit_pressure(&a, current));
        assert_eq!(ledger.write_credit_snapshot(&b).waiting_bytes, 0);
        let scans = tables.scans();
        assert!((1..=3).contains(&scans), "{scans}");
        drop(hold);
        ledger.unregister_write_table(&a, EngineError::Closed);
        assert!(!ledger.credit_pressure(&a, current));
        assert_eq!(ledger.write_credit_snapshot(&a).exclusive_limit, 0);
        time::advance(Duration::from_secs(60)).await;
        assert_eq!(tables.scans(), scans);
        stop.send_replace(());
        task.await.unwrap();
    }
}
