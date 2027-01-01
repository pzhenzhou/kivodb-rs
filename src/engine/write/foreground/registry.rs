//! Discover writers for shutdown and urgent checkpoints outside ledger and table locks.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use super::table_core::{ServiceCore, Table};
use crate::common::identity::TableHistory;
use crate::resources::write_credit::Borrower;

/// Weak registry of writers awaiting drain, owned by `WriteService` (`LockRank::TableLeaf`).
#[derive(Default)]
pub(in crate::write) struct TableRegistry {
    #[cfg(test)]
    scans: std::sync::atomic::AtomicU64,
    service: Weak<ServiceCore>,
    tables: Mutex<HashMap<TableHistory, Weak<Table>>>,
}

impl TableRegistry {
    pub(super) fn new(service: &Arc<ServiceCore>) -> Self {
        Self {
            service: Arc::downgrade(service),
            ..Self::default()
        }
    }

    fn lock(&self) -> Option<MutexGuard<'_, HashMap<TableHistory, Weak<Table>>>> {
        match self.tables.lock() {
            Ok(tables) => Some(tables),
            Err(error) => {
                drop(error);
                if let Some(service) = self.service.upgrade() {
                    service.health.mark_failed();
                }
                None
            }
        }
    }

    pub(super) fn snapshot(&self) -> Vec<Arc<Table>> {
        let Some(tables) = self.lock() else {
            return Vec::new();
        };
        tables.values().filter_map(Weak::upgrade).collect()
    }

    pub(in crate::write) fn register(&self, identity: TableHistory, table: &Arc<Table>) {
        let Some(mut tables) = self.lock() else {
            return;
        };
        tables.retain(|_, weak| weak.strong_count() > 0);
        tables.insert(identity, Arc::downgrade(table));
    }

    pub(super) fn unregister(&self, table: &Arc<Table>) {
        if let Some(mut tables) = self.lock() {
            let id = table.definition.identity();
            if tables
                .get(id)
                .is_some_and(|current| current.as_ptr() == Arc::as_ptr(table))
            {
                tables.remove(id);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn scans(&self) -> u64 {
        self.scans.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Resolve only the ledger snapshot. Release the registry guard before
    /// upgrading each weak reference or handing a live owner to the caller.
    pub(super) fn borrowers(
        &self,
        candidates: Vec<Borrower>,
    ) -> impl Iterator<Item = (Borrower, Arc<Table>)> {
        #[cfg(test)]
        self.scans
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut snapshot = Vec::with_capacity(candidates.len());
        if let Some(tables) = self.lock() {
            for candidate in candidates {
                if let Some(weak) = tables.get(&candidate.identity) {
                    snapshot.push((candidate, weak.clone()));
                }
            }
        }
        snapshot
            .into_iter()
            .filter_map(|(borrower, weak)| Some((borrower, weak.upgrade()?)))
    }
}

#[cfg(test)]
#[tokio::test]
async fn poisoned_registry_fails_service_on_borrower_snapshot() {
    use crate::write::tests::{close, config, fixture};
    let dir = tempfile::tempdir().unwrap();
    let (_, service, tables) = fixture(&config(&dir), &["borrower"]).await;
    let registry = service.tables();
    let inject = registry.clone();
    assert!(
        std::thread::spawn(move || {
            let _guard = inject.tables.lock().unwrap();
            panic!("injected table registry poison");
        })
        .join()
        .is_err()
    );
    let borrower = Borrower {
        identity: tables[0].inner.definition.identity().clone(),
        floating_used: 1,
        q_used: 0,
        local_history_deficit: false,
        local_credit_deficit: 0,
    };
    assert!(!service.health.is_failed());
    assert!(registry.borrowers(vec![borrower]).next().is_none());
    assert!(
        service.health.is_failed(),
        "poison was treated as an absent borrower"
    );
    close(&service, &tables).await;
}
