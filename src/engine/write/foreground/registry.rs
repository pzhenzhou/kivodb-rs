//! Active table registry owned by `WriteService` for cross-table urgent checkpoint
//! requests outside ledger and table locks.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

use super::table_core::{Table, request_maintenance};
use crate::common::identity::TableHistory;

/// Weak registry of active tables owned by `WriteService` (`LockRank::TableLeaf`).
#[derive(Default)]
pub(in crate::write) struct TableRegistry {
    tables: Mutex<HashMap<TableHistory, Weak<Table>>>,
}

impl TableRegistry {
    pub(in crate::write) fn register(&self, identity: TableHistory, table: &Arc<Table>) {
        let mut tables = self.tables.lock().unwrap_or_else(|e| e.into_inner());
        tables.retain(|_, weak| weak.strong_count() > 0);
        tables.insert(identity, Arc::downgrade(table));
    }

    pub(in crate::write) fn unregister(&self, identity: &TableHistory) {
        self.tables
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(identity);
    }

    /// Trigger an immediate checkpoint on `identity` outside all ledger locks.
    pub(in crate::write) fn request_urgent_checkpoint(&self, identity: &TableHistory) {
        let target = {
            self.tables
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(identity)
                .and_then(Weak::upgrade)
        };
        if let Some(table) = target {
            let _ = request_maintenance(&table);
        }
    }
}
