//! Keep the oldest cut with a complete batch above the new checkpoint.
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use super::Table;
use crate::domain::error::EngineError;
use crate::visibility::ReadView;
use crate::wal::RecordBody;
use crate::write::failed;
use crate::write::lanes::CheckpointAnchor;

pub(super) struct Prepared {
    pub epoch: u64,
    pub remaining: VecDeque<CheckpointAnchor>,
}

pub(super) fn capture(table: &Table, through: u64) -> Result<Prepared, EngineError> {
    let mut remaining = VecDeque::with_capacity(table.service.config.checkpoint.max_anchors);
    let p = table.publication.lock().map_err(|_| failed())?;
    remaining.extend(
        p.index
            .anchors
            .iter()
            .filter(|a| a.queryable > through)
            .cloned(),
    );
    Ok(Prepared {
        epoch: p.index.anchor_epoch,
        remaining,
    })
}

pub(super) async fn covered_prefix(
    table: &Table,
    view: &Arc<ReadView>,
    workspace: Arc<crate::resources::Loan>,
) -> Result<u64, EngineError> {
    let checkpoint = view.checkpoint();
    let cfg = &table.service.config.checkpoint;
    let cuts = {
        let p = table.publication.lock().map_err(|_| failed())?;
        let prefix = p.runs.prefix_bytes(checkpoint);
        p.index
            .anchors
            .iter()
            .map(|a| a.queryable)
            .filter(|q| *q > checkpoint && *q <= view.queryable())
            .take_while(|q| p.runs.prefix_bytes(*q) - prefix < cfg.batch_bytes)
            .collect::<Vec<_>>()
    };
    if cuts.is_empty() {
        return Ok(checkpoint);
    }
    let batch = cfg.batch_rows;
    if (view.roots().primary().len() as u64) < batch {
        return Ok(cuts.last().copied().unwrap_or(checkpoint));
    }
    // Each borrowed key uses a pointer and length. During growth both
    // tables and their control bytes must fit the handoff loan.
    // Pruning is optional after confirmation. Retain the first cut whose
    // prefix cannot be proved small within the borrowed workspace.
    let cap = (table.service.config.write.index_workspace_bytes / 64).min(batch);
    if cap == 0 {
        return Ok(checkpoint);
    }
    let view = view.clone();
    super::on_cpu(table, move || {
        let _workspace = workspace;
        let mut discard = checkpoint;
        let mut keys = HashSet::new();
        let mut cuts = cuts.into_iter().peekable();
        for record in view.tail().records() {
            if let RecordBody::Data { mutations, .. } = &record.record.body {
                for mutation in mutations {
                    keys.insert(mutation.primary_key.as_slice());
                    if keys.len() as u64 >= cap {
                        return discard;
                    }
                }
            }
            if cuts.peek() == Some(&record.record.revision) {
                discard = record.record.revision;
                cuts.next();
                if cuts.peek().is_none() {
                    break;
                }
            }
        }
        discard
    })
    .await
}

#[cfg(test)]
mod tests {
    #[test]
    fn cut_never_pins_an_index_generation() {
        assert_eq!(
            size_of::<crate::write::lanes::CheckpointAnchor>(),
            size_of::<u64>()
        );
    }
}
