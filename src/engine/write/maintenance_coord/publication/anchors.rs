//! Prepare immutable checkpoint anchors before installing a confirmed CURRENT.
use std::collections::HashMap;
use std::sync::{Arc, Weak};

use super::super::lanes::CheckpointAnchor;
use super::{Table, on_cpu};
use crate::domain::error::EngineError;
use crate::index::IndexSnapshot;
use crate::resources::Lease;

struct PreparedAnchor {
    source: Weak<IndexSnapshot>,
    roots: Arc<IndexSnapshot>,
}

#[derive(Default)]
pub(super) struct PreparedAnchors {
    through: u64,
    entries: HashMap<u64, PreparedAnchor>,
    reservations: Vec<Arc<Lease>>,
    reserved: u64,
}

impl PreparedAnchors {
    /// Index publication only appends anchors in revision order. A second
    /// capture under the pause includes any appends made during Phase 1.
    pub(super) async fn prepare(
        &mut self,
        table: &Table,
        checkpoint: u64,
    ) -> Result<(), EngineError> {
        let sources: Vec<_> = {
            let state = table.publication.lock().unwrap_or_else(|e| e.into_inner());
            state
                .index
                .anchors
                .iter()
                .filter(|a| a.queryable > self.through.max(checkpoint))
                .map(|a| (a.queryable, a.roots.clone()))
                .collect()
        };
        let Some((last, _)) = sources.last() else {
            return Ok(());
        };
        self.through = *last;
        let bytes = sources.iter().fold(0u64, |sum, (_, roots)| {
            sum.saturating_add(roots.rebase_workspace_bytes())
        });
        let config = &table.service.config.write;
        if bytes > config.index_workspace_bytes.saturating_sub(self.reserved) {
            return Ok(());
        }
        // This is discretionary maintenance state. The shared ledger excludes
        // reserved checkpoint, index, compaction and GC completion workspaces.
        let budget = super::super::table_core::compaction_accounting(table)?;
        let reservation = match budget.reserve(bytes) {
            Ok(lease) => lease,
            Err(EngineError::ReservationRejected(_)) => return Ok(()),
            Err(e) => return Err(e),
        };
        let (prepared, reservation) = on_cpu(table, move || {
            let prepared = sources
                .into_iter()
                .map(|(revision, source)| {
                    (
                        revision,
                        PreparedAnchor {
                            source: Arc::downgrade(&source),
                            roots: Arc::new(source.rebase_survivors(checkpoint)),
                        },
                    )
                })
                .collect::<Vec<_>>();
            (prepared, reservation)
        })
        .await?;
        self.entries.extend(prepared);
        self.reserved += bytes;
        self.reservations.push(reservation);
        Ok(())
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn get(&self, anchor: &CheckpointAnchor) -> Option<Arc<IndexSnapshot>> {
        let entry = self.entries.get(&anchor.queryable)?;
        std::ptr::eq(entry.source.as_ptr(), Arc::as_ptr(&anchor.roots)).then(|| entry.roots.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{QueryableTracker, Writer};
    use crate::database::Database;
    use crate::write::publication_tests::{Memory, configured, create_table};
    use crate::write::tests::batch;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prepared_anchors_match_old_and_late_roots_and_respect_capacity() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = configured(&dir);
        config.checkpoint.interval = std::time::Duration::ZERO;
        config.checkpoint.batch_rows = 1;
        let db = Database::initialize(Arc::new(Memory::default()), config, "anchors".into())
            .await
            .unwrap();
        let writer = create_table(&db, "anchors").await;
        let table = &writer.inner;
        let base = writer.put(batch(vec![1])).await.unwrap().revision();
        writer.await_queryable(base.clone()).await.unwrap();
        let pre = writer.put(batch(vec![2])).await.unwrap().revision();
        writer.await_queryable(pre.clone()).await.unwrap();

        let mut ready = PreparedAnchors::default();
        ready.prepare(table, base.revision).await.unwrap();
        let first = ready.entries[&pre.revision].roots.clone();
        let late = writer.put(batch(vec![3])).await.unwrap().revision();
        writer.await_queryable(late.clone()).await.unwrap();
        ready.prepare(table, base.revision).await.unwrap();
        assert_eq!(ready.entries.len(), 2);
        assert!(Arc::ptr_eq(&first, &ready.entries[&pre.revision].roots));
        {
            let p = table.publication.lock().unwrap();
            for a in &p.index.anchors {
                if a.queryable <= base.revision {
                    assert!(ready.get(a).is_none());
                } else {
                    let root = ready.get(a).unwrap();
                    let expected = a.roots.rebase_survivors(base.revision);
                    assert_eq!(root.estimated_bytes, expected.estimated_bytes);
                    assert_eq!(root.primary().len(), expected.primary().len());
                    for (key, version) in expected.primary() {
                        assert!(Arc::ptr_eq(version, &root.primary()[key]));
                    }
                    let stale = CheckpointAnchor {
                        queryable: a.queryable,
                        overlay_checkpoint: a.overlay_checkpoint,
                        roots: Arc::new((*a.roots).clone()),
                    };
                    assert!(ready.get(&stale).is_none());
                }
            }
        }
        drop(ready);
        let budget = super::super::super::table_core::compaction_accounting(table).unwrap();
        let available = budget
            .ledger
            .lock()
            .available(&crate::resources::Claim::global(
                "compaction state",
                0,
                budget.limit,
            ));
        let occupied = budget.reserve(available).unwrap();
        let mut bypass = PreparedAnchors::default();
        bypass.prepare(table, base.revision).await.unwrap();
        assert!(bypass.is_empty());
        drop(occupied);
        db.close().await.unwrap();
    }
}
